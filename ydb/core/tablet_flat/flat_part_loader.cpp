#include "flat_part_loader.h"
#include "flat_abi_check.h"
#include "flat_part_overlay.h"
#include "flat_part_keys.h"
#include "util_fmt_abort.h"
#include "ydb/core/base/appdata_fwd.h"
#include "ydb/core/base/feature_flags.h"

#include <typeinfo>

namespace NKikimr {
namespace NTable {

TLoader::TLoader(
    TPartComponents components,
    TVector<TIntrusivePtr<TPageCollection>> prebuiltPageCollections,
    bool shareMetadata)
    : PageCollections(std::move(prebuiltPageCollections))
    , Components(std::move(components))
    , Legacy(std::move(Components.Legacy))
    , Opaque(std::move(Components.Opaque))
    , Deltas(std::move(Components.Deltas))
    , Epoch(Components.Epoch)
    , ShareMetadataEnabled(shareMetadata) {
    PageCollections.resize(Max(PageCollections.size(), Components.PageCollectionComponents.size()));
    if (PageCollections.empty()) {
        Y_TABLET_ERROR("Cannot load TPart from " << PageCollections.size() << " page collections");
    }
}

TLoader::~TLoader() { }

void TLoader::PrepareCollection(ui32 slot, bool outer) {
    if (PageCollections[slot]) {
        return;
    }
    auto& comp = Components.PageCollectionComponents.at(slot);
    Y_ENSURE(comp.GetRawMeta(), "Slot " << slot << " has no metadata");

    auto cache = MakeIntrusive<TPageCollection>(comp.MakePageCollection(outer));
    for (auto& page : comp.StickyPages) {
        cache->AddStickyPage(
            page.Location.Offset, page.Location.Size,
            NSharedCache::TSharedPageRef::MakePrivate(std::move(page.Data)));
    }
    for (auto& page : comp.RegularPages) {
        cache->AddPage(
            page.Location.Offset, page.Location.Size,
            NSharedCache::TSharedPageRef::MakePrivate(std::move(page.Data)));
    }
    PageCollections[slot] = std::move(cache);
}

TLoader::TFetch TLoader::ShareMetadata(ui32 begin, ui32 end) {
    if (!ShareMetadataEnabled) {
        return {};
    }
    Y_ENSURE(MetadataLookups.empty());
    TFetch fetch;
    for (ui32 slot = begin; slot < end; ++slot) {
        if (PageCollections[slot]) {
            continue;
        }
        auto& component = Components.PageCollectionComponents.at(slot);
        if (component.SharedCollection) {
            continue;
        }
        Y_ENSURE(component.RawMeta, "Slot " << slot << " has no metadata");
        const bool outer = SmallId != Max<TPageId>() && slot + 1 == end;
        auto candidate = component.MakePageCollection(outer);
        MetadataLookups.push_back({ slot, candidate });
        fetch.MetadataCollections.push_back(std::move(candidate));
    }
    return fetch;
}

void TLoader::StageParseRoot() {
    PrepareCollection(0, false);

    auto* metaPacket = dynamic_cast<const NPageCollection::TPageCollection*>(PageCollections.at(0)->PageCollection.Get());
    if (!metaPacket) {
        Y_TABLET_ERROR("Unexpected IPageCollection type " << TypeName(*PageCollections.at(0)->PageCollection));
    }

    auto &meta = metaPacket->Meta;

    TPageId pageId = meta.TotalPages();

    Y_ENSURE(pageId > 0, "Got page collection without pages");

    if (EPage(meta.Page(pageId - 1).Type) == EPage::Schem2) {
        /* New styled page collection with layout meta. Later root meta will
            be placed in page collection metablob, now it is placed as inplace
            data for EPage::Schem2, have to be the last page.
            */

        Rooted = true, SchemeId = pageId - 1;

        ParseMeta(meta.GetPageInplaceData(SchemeId));

        Y_ENSURE(Root.HasLayout(), "Rooted page collection has no layout");

        if (auto *abi = Root.HasEvol() ? &Root.GetEvol() : nullptr)
            TAbi().Check(abi->GetTail(), abi->GetHead(), "part");

        const auto &layout = Root.GetLayout();

        SchemeId = layout.HasScheme() ? layout.GetScheme() : SchemeId;
        GlobsId = layout.HasGlobs() ? layout.GetGlobs() : GlobsId;
        LargeId = layout.HasLarge() ? layout.GetLarge() : LargeId;
        SmallId = layout.HasSmall() ? layout.GetSmall() : SmallId;
        ByKeyId = layout.HasByKey() ? layout.GetByKey() : ByKeyId;
        ByKeyPrefixMetas.clear();
        for (const auto& meta : layout.GetByKeyPrefixes()) {
            ByKeyPrefixMetas.push_back({meta.GetPageId(), meta.GetPrefixColumns()});
        }
        GarbageStatsId = layout.HasGarbageStats() ? layout.GetGarbageStats() : GarbageStatsId;
        TxIdStatsId = layout.HasTxIdStats() ? layout.GetTxIdStats() : TxIdStatsId;

        FlatGroupIndexes.clear();
        FlatHistoricIndexes.clear();
        if (layout.HasIndex() && layout.GetIndex() != Max<TPageId>()) {
            FlatGroupIndexes.push_back(layout.GetIndex());
        }
        for (ui32 id : layout.GetGroupIndexes()) {
            FlatGroupIndexes.push_back(id);
        }
        for (ui32 id : layout.GetHistoricIndexes()) {
            FlatHistoricIndexes.push_back(id);
        }

        auto loadMeta = [](const NProto::TBTreeIndexMeta& proto) -> NPage::TBtreeIndexMeta {
            ui32 lv1 = proto.HasLevelCount() ? proto.GetLevelCount() : Max<ui32>();
            ui32 lv2 = proto.HasLevelCountV2() ? proto.GetLevelCountV2() : Max<ui32>();
            auto v2RootType = (lv2 == 0 ? NPage::EPage::DataPage : NPage::EPage::BTreeIndexV2);
            auto v1Root = proto.HasRootPageId()
                ? proto.GetRootPageId()
                : Max<TPageId>();
            auto v2Root = proto.HasRootOffset()
                ? NPage::TBtreeIndexMeta::RootV2Location(proto.GetRootOffset(), proto.GetRootSize(), proto.GetRootCrc32(), v2RootType)
                : NPage::TPageLocation::Max();
            Y_ENSURE(v1Root != Max<TPageId>() || v2Root, "TBtreeIndexMeta has neither RootPageId nor RootOffset");
            Y_ENSURE(v2Root ? lv2 != Max<ui32>() : lv1 != Max<ui32>(), "TBtreeIndexMeta has no valid level count");

            return { v1Root, v2Root, proto.GetRowCount(), proto.GetDataSize(), proto.GetGroupDataSize(),
                proto.GetErasedRowCount(), lv1, lv2, proto.GetIndexSize() };
        };

        BTreeGroupIndexes.clear();
        BTreeHistoricIndexes.clear();
        if (layout.HasBTreeIndexesFormatVersion() &&
            layout.GetBTreeIndexesFormatVersion() == NPage::TBtreeIndexNode::FormatVersion) {
            for (bool history : {false, true}) {
                for (const auto& meta :
                     history ? layout.GetBTreeHistoricIndexes() : layout.GetBTreeGroupIndexes()) {
                    (history ? BTreeHistoricIndexes : BTreeGroupIndexes).push_back(loadMeta(meta));
                }
            }
        }

        // Offline readers of a page collection have no feature flags to consult, and then whatever
        // index the part holds is kept, the V2 root included.
        if (HasAppData()) {
            if (!AppData()->FeatureFlags.GetEnableLocalDBBtreeIndex() && FlatGroupIndexes) {
                BTreeGroupIndexes.clear();
                BTreeHistoricIndexes.clear();
            }
            if (!AppData()->FeatureFlags.GetEnableLocalDBFlatIndex() && BTreeGroupIndexes) {
                FlatGroupIndexes.clear();
                FlatHistoricIndexes.clear();
            }
        }
        auto forEachIndexMeta = [&](auto&& fn) {
            for (auto* metas : {&BTreeGroupIndexes, &BTreeHistoricIndexes}) {
                for (auto& meta : *metas) {
                    fn(meta);
                }
            }
        };

        if (HasAppData()) {
            if (!AppData()->FeatureFlags.GetEnableLocalDBBtreeIndexV2()) {
                // V2 read disabled: for dual-root (V2+V1) parts, strip RootV2 to use V1 index
                forEachIndexMeta([](auto& meta) {
                    if (meta.HasRootV2() && meta.HasRootV1()) {
                        meta.HasOtherRootOnDisk = true;
                        meta.RootV2 = NPage::TPageLocation::Max();
                        meta.LevelCountV2 = Max<ui32>();
                    }
                });
                // if no RootV1, keep RootV2 even if disable
            } else {
                // For dual-root parts, use the V2 index
                forEachIndexMeta([](auto& meta) {
                    if (meta.HasRootV2() && meta.HasRootV1()) {
                        meta.HasOtherRootOnDisk = true;
                        meta.RootV1 = Max<TPageId>();
                        meta.LevelCountV1 = Max<ui32>();
                    }
                });
            }
        }

    } else { /* legacy page collection w/o layout data, (Evolution < 14) */
        do {
            pageId--;
            auto type = EPage(meta.Page(pageId).Type);

            switch (type) {
            case EPage::Scheme: SchemeId = pageId; break;
            case EPage::FlatIndex: FlatGroupIndexes = {pageId}; break;
            /* All special pages have to be placed after the index
                page, hack is required for legacy page collections without
                topology data in metablob.
                */
            case EPage::Frames: LargeId = pageId; break;
            case EPage::Globs: GlobsId = pageId; break;
            default: continue;
            }
        } while (pageId && !HasBasics());

        ParseMeta(meta.GetPageInplaceData(SchemeId));
    }

    MinRowVersion.Step = Root.GetMinRowVersion().GetStep();
    MinRowVersion.TxId = Root.GetMinRowVersion().GetTxId();

    MaxRowVersion.Step = Root.GetMaxRowVersion().GetStep();
    MaxRowVersion.TxId = Root.GetMaxRowVersion().GetTxId();

    if (!HasBasics() || (Rooted && SchemeId != meta.TotalPages() - 1)
        || (LargeId == Max<TPageId>()) != (GlobsId == Max<TPageId>())
        || (Max(BTreeGroupIndexes.size(), FlatGroupIndexes.size()) + (SmallId == Max<TPageId>() ? 0 : 1)) != PageCollections.size())
    {
        Y_TABLET_ERROR("Part " << PageCollections[0]->PageCollection->Label() << " has"
            << " invalid layout : " << (Rooted ? "rooted" : "legacy")
            << " " << PageCollections.size() << "s " << meta.TotalPages() << "pg"
            << ", Scheme " << SchemeId
            << ", FlatIndex " << (FlatGroupIndexes.size() ? FlatGroupIndexes[0] : Max<TPageId>())
            << ", BTreeIndex " << (BTreeGroupIndexes.size() ? BTreeGroupIndexes[0].RootV1PageId() : Max<TPageId>())
            << ", Blobs " << GlobsId << ", Small " << SmallId
            << ", Large " << LargeId << ", ByKey " << ByKeyId
            << ", Garbage " << GarbageStatsId
            << ", TxIdStats " << TxIdStatsId);
    }
}

void TLoader::StageParseMeta() {
    const bool hasOuter = SmallId != Max<TPageId>();
    for (ui32 slot = 1; slot < PageCollections.size(); ++slot) {
        PrepareCollection(slot, hasOuter && slot + 1 == PageCollections.size());
    }

    LoaderEnv = MakeHolder<TLoaderEnv>(PageCollections[0]);
}

TLoader::TFetch TLoader::StageCreatePartView(bool preloadIndex)
{
    Y_ENSURE(!PartView, "PartView already initialized in CreatePartView stage");
    Y_ENSURE(PageCollections && PageCollections.front());

    auto getPage = [&](TPageId pageId) {
        return pageId == Max<TPageId>()
            ? nullptr
            : LoaderEnv->TryGetPage(nullptr, PageCollections[0]->PageCollection->GetLocation(pageId), {});
    };
    auto getMetaPage = [&](const NPage::TBtreeIndexMeta& meta) {
        return meta.HasRootV2() ? LoaderEnv->TryGetPage(nullptr, meta.RootV2, {})
                                : getPage(meta.RootV1PageId());
    };

    if (BTreeGroupIndexes) {
        if (preloadIndex) {
            // Note: preload root nodes only because we don't want to have multiple restarts here
            for (const auto& meta : BTreeGroupIndexes) {
                if (meta.LevelCount()) getMetaPage(meta);
            }
            for (const auto& meta : BTreeHistoricIndexes) {
                if (meta.LevelCount()) getMetaPage(meta);
            }
        }
    } else if (FlatGroupIndexes) {
        for (auto indexPageId : FlatGroupIndexes) {
            getPage(indexPageId);
        }
        for (auto indexPageId : FlatHistoricIndexes) {
            getPage(indexPageId);
        }
    }

    for (auto pageId : { SchemeId, SmallId, LargeId, ByKeyId, GarbageStatsId, TxIdStatsId }) {
        Y_DEBUG_ABORT_UNLESS(pageId == Max<TPageId>() || NeedIn(PageCollections[0]->GetPageType(pageId)));
        getPage(pageId);
    }

    for (const auto& meta : ByKeyPrefixMetas) {
        getPage(meta.PageId);
    }

    if (GlobsId != Max<TPageId>() && !Blobs) {
        const auto& collection = *PageCollections[0]->PageCollection;
        const auto location = collection.GetLocation(GlobsId);
        if (auto* raw = LoaderEnv->TryGetPage(nullptr, location, {})) {
            const auto& source = collection.Label();
            auto candidate = MakeIntrusiveConst<NPage::TExtBlobs>(
                *raw, NPage::TExtBlobs::CollectionLabel(source),
                NPage::TExtBlobs::TOrigin{ source, location });
            if (ShareMetadataEnabled) {
                BlobsRequest = std::move(candidate);
                return { .MetadataCollections = { BlobsRequest } };
            }
            Blobs = std::move(candidate);
            LoaderEnv->ReleaseGlobs(location.Offset);
        }
    }

    if (auto fetch = LoaderEnv->GetFetch()) {
        return fetch;
    }

    auto *scheme = getPage(SchemeId);
    auto *large = getPage(LargeId);
    auto *small = getPage(SmallId);
    auto *byKey = getPage(ByKeyId);
    auto *garbageStats = getPage(GarbageStatsId);
    auto *txIdStats = getPage(TxIdStatsId);

    if (scheme == nullptr) {
        Y_TABLET_ERROR("Scheme page is not loaded");
    } else if (ByKeyId != Max<TPageId>() && !byKey) {
        Y_TABLET_ERROR("Filter page must be loaded if it exists");
    } else if (small && PageCollections.size() != (1 + Max(BTreeGroupIndexes.size(), FlatGroupIndexes.size()))) {
        Y_TABLET_ERROR("TPart has small blobs, " << PageCollections.size() << " page collections");
    }

    auto *stat = Root.HasStat() ? &Root.GetStat() : nullptr;

    // Use epoch from metadata unless it has been provided to loader externally
    TEpoch epoch = Epoch != TEpoch::Max() ? Epoch : TEpoch(Root.GetEpoch());

    // TODO: put index size to stat?
    size_t indexesRawSize = 0;
    if (BTreeGroupIndexes) {
        for (const auto &meta : BTreeGroupIndexes) {
            indexesRawSize += meta.IndexSize;
        }
        for (const auto &meta : BTreeHistoricIndexes) {
            indexesRawSize += meta.IndexSize;
        }
        // Note: although we also have flat index, it shouldn't be loaded; so let's not count it here
    } else {
        for (auto indexPage : FlatGroupIndexes) {
            indexesRawSize += PageCollections[0]->GetPageSize(indexPage);
        }
        for (auto indexPage : FlatHistoricIndexes) {
            indexesRawSize += PageCollections[0]->GetPageSize(indexPage);
        }
    }

    auto partScheme = TPartScheme::Parse(*scheme, Rooted);

    TVector<std::pair<ui32, TIntrusiveConstPtr<NPage::TBloom>>> byKeyPrefixes;
    for (const auto& meta : ByKeyPrefixMetas) {
        if (meta.PageId != Max<TPageId>()) {
            if (auto* page = getPage(meta.PageId)) {
                byKeyPrefixes.emplace_back(meta.PrefixColumns, new NPage::TBloom(*page));
            }
        }
    }
    // Convert legacy full-key bloom to a prefix entry.
    // Skip if the same page is already referenced in ByKeyPrefixMetas (written by new code for compatibility).
    if (byKey) {
        bool alreadyPresent = std::any_of(ByKeyPrefixMetas.begin(), ByKeyPrefixMetas.end(),
            [&](const auto& meta) { return meta.PageId == ByKeyId; });
        if (!alreadyPresent) {
            ui32 keyCount = partScheme->Groups[0].KeyTypes.size();
            // Appending at the end maintains sorted order because keyCount (full key)
            // is always >= any prefix length in ByKeyPrefixMetas.
            byKeyPrefixes.emplace_back(keyCount, new NPage::TBloom(*byKey));
        }
    }

    auto *partStore = new TPartStore(
        PageCollections.front()->PageCollection->Label(),
        {
            epoch,
            std::move(partScheme),
            { FlatGroupIndexes, FlatHistoricIndexes, BTreeGroupIndexes, BTreeHistoricIndexes },
            std::move(Blobs),
            std::move(byKeyPrefixes),
            large ? new NPage::TFrames(*large) : nullptr,
            small ? new NPage::TFrames(*small) : nullptr,
            indexesRawSize,
            MinRowVersion,
            MaxRowVersion,
            garbageStats ? new NPage::TGarbageStats(*garbageStats) : nullptr,
            txIdStats ? new NPage::TTxIdStatsPage(*txIdStats) : nullptr,
        },
        {
            (stat && stat->HasBytes()) ? stat->GetBytes() :
                Root.HasBytes() ? Root.GetBytes() : 0,
            (stat && stat->HasCoded()) ? stat->GetCoded() :
                Root.HasCoded() ? Root.GetCoded() : 0,
            (stat && stat->HasDrops()) ? stat->GetDrops() : 0,
            (stat && stat->HasRows()) ? stat->GetRows() : 0,
            (stat && stat->HasHiddenRows()) ? stat->GetHiddenRows() : 0,
            (stat && stat->HasHiddenDrops()) ? stat->GetHiddenDrops() : 0,
        }
    );

    partStore->PageCollections = std::move(PageCollections);

    if (partStore->Blobs) {
        Y_ENSURE(partStore->Large, "Cannot use blobs without frames");

        partStore->Pseudo = new TPageCollection(partStore->Blobs);
    }

    auto overlay = TOverlay::Decode(Legacy, Opaque);

    PartView = { partStore, std::move(overlay.Screen), std::move(overlay.Slices) };

    LoaderEnv->ProvidePart(PartView.Part.Get());

    return {};
}

TLoader::TFetch TLoader::StageSliceBounds()
{
    Y_ENSURE(PartView, "Cannot generate bounds for a missing part");

    if (PartView.Slices) {
        TOverlay{ PartView.Screen, PartView.Slices }.Validate();
        return {};
    }

    LoaderEnv->EnsureNoNeedPages();

    TKeysLoader loader(PartView.Part.Get(), LoaderEnv.Get());

    if (auto run = loader.Do(PartView.Screen)) {
        LoaderEnv->EnsureNoNeedPages(); /* On success there shouldn't be left loads */
        PartView.Slices = std::move(run);
        TOverlay{ PartView.Screen, PartView.Slices }.Validate();

        return {};
    } else if (auto fetches = LoaderEnv->GetFetch()) {
        return fetches;
    } else {
        Y_TABLET_ERROR("Screen keys loader stalled without result");
    }
}

void TLoader::StageDeltas()
{
    Y_ENSURE(PartView, "Cannot apply deltas to a missing part");
    Y_ENSURE(PartView.Slices, "Missing slices in deltas stage");

    for (const TString& rawDelta : Deltas) {
        TOverlay overlay{ std::move(PartView.Screen), std::move(PartView.Slices) };

        overlay.ApplyDelta(rawDelta);

        PartView.Screen = std::move(overlay.Screen);
        PartView.Slices = std::move(overlay.Slices);
    }
}

TLoader::TFetch TLoader::StagePreloadData()
{
    auto partStore = PartView.As<TPartStore>();

    // V2 preload: one index format per part, so walk the current and historic B-trees for room 0 pages.
    if (partStore->IndexPages.HasBTree() && !BTreeGroupIndexes.empty() && BTreeGroupIndexes[0].HasRootV2())
    {
        if (PreloadBTreeWalkers.empty()) {
            auto addWalkers = [&](const auto& indexes, bool historic) {
                for (ui32 groupIndex : xrange(indexes.size())) {
                    if (indexes[groupIndex].HasRootV2()) {
                        auto& item = PreloadBTreeWalkers.emplace_back();
                        item.Walker = MakeHolder<TBTreePartWalker>();
                        item.Walker->Start(indexes[groupIndex]);
                        item.GroupId = NPage::TGroupId(groupIndex, historic);
                        item.SkipDataPages = groupIndex != 0;
                    }
                }
            };

            addWalkers(BTreeGroupIndexes, false);
            addWalkers(BTreeHistoricIndexes, true);
        }

        bool anyMissed = false;
        for (auto& item : PreloadBTreeWalkers) {
            if (!item.Walker) {
                continue;
            }

            if (item.Walker->Step(
                    PartView.Part.Get(), LoaderEnv.Get(), item.GroupId, item.SkipDataPages))
            {
                item.Walker.Reset();
            } else {
                anyMissed = true;
            }
        }

        if (anyMissed) {
            return LoaderEnv->GetFetch();
        }

        // All groups walked.
        PreloadBTreeWalkers.clear();
        return {};
    }

    // V1 path
    auto pageCollection = partStore->PageCollections[0]->PageCollection;
    auto total = pageCollection->MetaPages();
    auto* part = PartView.Part.Get();

    for (TPageId pageId : xrange(total)) {
        const auto type = EPage(pageCollection->Page(pageId).Type);
        if (type == EPage::Skip || type == EPage::Globs) {
            continue;
        }
        LoaderEnv->TryGetPage(part, pageCollection->GetLocation(pageId), {});
    }

    return LoaderEnv->GetFetch();
}

void TLoader::Save(NSharedCache::TEvResult& result) {
    if (!MetadataLookups.empty()) {
        Y_ENSURE(
            result.PageCollection == MetadataLookups.front().Candidate
            && result.Pages.empty()
            && result.SharedCollections.size() == MetadataLookups.size());
        for (size_t index = 0; index < MetadataLookups.size(); ++index) {
            const auto& [slot, candidate] = MetadataLookups[index];
            auto& component = Components.PageCollectionComponents[slot];
            const auto* descriptor = dynamic_cast<const NPageCollection::TPageCollection*>(
                result.SharedCollections[index].Get());
            const auto& expected = *candidate;
            Y_ENSURE(
                descriptor
                && descriptor->LargeGlobId == component.LargeGlobId
                && typeid(*descriptor) == typeid(expected));
            component.SharedCollection = std::move(result.SharedCollections[index]);
            component.RawMeta = {};
        }
        MetadataLookups.clear();
        return;
    }
    if (BlobsRequest) {
        Y_ENSURE(
            result.PageCollection == BlobsRequest
            && result.Pages.empty()
            && result.SharedCollections.size() == 1);
        const auto* canonical =
            dynamic_cast<const NPage::TExtBlobs*>(result.SharedCollections.front().Get());
        Y_ENSURE(canonical && canonical->Label() == BlobsRequest->Label());
        Blobs.Reset(const_cast<NPage::TExtBlobs*>(canonical));
        LoaderEnv->ReleaseGlobs(BlobsRequest->Origin->Location.Offset);
        BlobsRequest.Reset();
        return;
    }
    Y_ENSURE(result.SharedCollections.empty());
    Save(std::move(result.Pages));
}

void TLoader::Save(TVector<NSharedCache::TEvResult::TLoaded>&& pages)
{
    if (Stage == EStage::PartView || Stage == EStage::Slice || Stage == EStage::PreloadData) {
        for (auto& page : pages) {
            LoaderEnv->Save(std::move(page));
        }
    } else {
        Y_TABLET_ERROR("Unexpected pages save on stage " << int(Stage));
    }
}

}
}
